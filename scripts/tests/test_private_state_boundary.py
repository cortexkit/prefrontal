"""Behavior of the diagnostic-specific private-state compile-fail gate."""

import contextlib
import copy
import importlib.util
import io
import json
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("private_state_boundary", ROOT / "scripts/private-state-boundary.py")
assert SPEC is not None and SPEC.loader is not None
BOUNDARY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BOUNDARY)
FIELDS = {
    "attachments": "upload_locks",
    "consult": "consult_kicks",
    "gather_evidence": "active_evidence_gathers",
    "spec": "spec_dispatch_reprobes",
    "wake_external_events": "next_recovery_at",
}
GROUND_DOMAINS = ("attachments", "wake_external_events")
CAMPAIGN_DOMAINS = ("consult", "gather_evidence", "spec")


def diagnostic(domain, field):
    package = "prefrontal-campaign" if domain in CAMPAIGN_DOMAINS else "prefrontal-ground"
    return {
        "level": "error",
        "code": {"code": "E0616"},
        "message": f"field `{field}` of struct `Owner` is private",
        "spans": [{
            "is_primary": True,
            "file_name": f"crates/{package}/src/{domain}/boundary_probe.rs",
        }],
    }


def cargo_result(errors, status=101):
    output = "\n".join(json.dumps({"reason": "compiler-message", "message": error}) for error in errors)
    return subprocess.CompletedProcess(["cargo"], status, output, "cargo fixture diagnostic")


class PrivateStateBoundary(unittest.TestCase):
    def setUp(self):
        self.errors = [diagnostic(domain, field) for domain, field in FIELDS.items()]

    def verify(self, result):
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()):
            failed = BOUNDARY.verify_probes(result)
        return failed, out.getvalue()

    def test_accepts_only_the_expected_private_field_errors(self):
        failed, output = self.verify(cargo_result(self.errors))
        self.assertFalse(failed, output)
        self.assertIn("5 probes, 0 failed checks", output)

    def test_each_reachable_or_disabled_probe_fails_even_when_the_others_are_private(self):
        for index, domain in enumerate(FIELDS):
            with self.subTest(domain=domain):
                failed, output = self.verify(cargo_result(self.errors[:index] + self.errors[index + 1:]))
                self.assertTrue(failed, output)
                self.assertIn(f"FAIL {domain}_state_cannot_escape_its_owner", output)
                self.assertIn("5 probes, 1 failed checks", output)

    def test_rejects_a_successful_compilation(self):
        failed, output = self.verify(cargo_result([], status=0))
        self.assertTrue(failed, output)
        self.assertIn("5 probes, 5 failed checks", output)

    def test_rejects_wrong_error_code_field_file_or_non_primary_span(self):
        for key, value in (
            ("code", {"code": "E0609"}),
            ("message", "field `different_field` of struct `Owner` is private"),
            ("spans", [{"is_primary": True, "file_name": "src/unrelated.rs"}]),
            ("spans", [{"is_primary": False, "file_name": self.errors[0]["spans"][0]["file_name"]}]),
        ):
            with self.subTest(key=key, value=value):
                errors = copy.deepcopy(self.errors)
                errors[0][key] = value
                failed, output = self.verify(cargo_result(errors))
                self.assertTrue(failed, output)
                self.assertIn("FAIL attachments_state_cannot_escape_its_owner", output)

    def test_rejects_an_unrelated_error_even_with_all_expected_diagnostics(self):
        extra = diagnostic("unrelated", "other_field")
        failed, output = self.verify(cargo_result(self.errors + [extra]))
        self.assertTrue(failed, output)
        self.assertIn("FAIL unrelated compiler errors", output)

    def test_rejects_duplicate_probe_errors(self):
        failed, output = self.verify(cargo_result(self.errors + [self.errors[0]]))
        self.assertTrue(failed, output)
        self.assertIn("FAIL attachments_state_cannot_escape_its_owner", output)

    def test_main_builds_a_positive_control_then_enables_each_librarys_probe_cfgs(self):
        def results(domains):
            return [cargo_result([], 0), cargo_result([diagnostic(domain, FIELDS[domain]) for domain in domains])]

        with patch.object(BOUNDARY.subprocess, "check_output", return_value="cargo fixture"), \
             patch.object(BOUNDARY.subprocess, "run", side_effect=results(GROUND_DOMAINS) + results(CAMPAIGN_DOMAINS)) as run, \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(BOUNDARY.main())
        self.assertEqual(len(run.call_args_list), 4)
        for start, package, domains in (
            (0, "prefrontal-ground", GROUND_DOMAINS), (2, "prefrontal-campaign", CAMPAIGN_DOMAINS)
        ):
            positive, negative = run.call_args_list[start:start + 2]
            self.assertEqual(positive.args[0], [
                "cargo", "rustc", "--locked", "-p", package, "--lib", "--message-format=json",
            ])
            self.assertEqual(negative.args[0], positive.args[0] + ["--"] + [
                flag for domain in domains for flag in ("--cfg", f"compile_fail_probe_{domain}")
            ])
            self.assertEqual(negative.kwargs["env"]["RUSTC_WRAPPER"], "")
            self.assertEqual(negative.kwargs["env"]["CARGO_BUILD_RUSTC_WRAPPER"], "")

    def test_main_stops_if_the_positive_control_fails(self):
        with patch.object(BOUNDARY.subprocess, "check_output", return_value="cargo fixture"), \
             patch.object(BOUNDARY.subprocess, "run", return_value=cargo_result([])) as run, \
             contextlib.redirect_stdout(io.StringIO()) as out, \
             contextlib.redirect_stderr(io.StringIO()):
            self.assertTrue(BOUNDARY.main())
        self.assertEqual(run.call_count, 1)
        self.assertIn("FAIL private-state positive control", out.getvalue())


if __name__ == "__main__":
    unittest.main()
