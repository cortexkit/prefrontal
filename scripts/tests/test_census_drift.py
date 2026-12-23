"""Cutover policy decisions must not depend on a stale location inventory."""

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
SPEC = importlib.util.spec_from_file_location("census_drift_test", ROOT / "scripts/census-drift.py")
assert SPEC and SPEC.loader
DRIFT = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = DRIFT
SPEC.loader.exec_module(DRIFT)


class CensusDrift(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        self.git("init", "-q")
        self.write("crates/prefrontal-core/src/panel.rs", "let file_path = \"display\";\n")
        self.root_patch = mock.patch.object(DRIFT, "ROOT", self.root)
        self.root_patch.start()
        self.addCleanup(self.root_patch.stop)

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, env=self.env, check=True, capture_output=True)

    def write(self, path, text):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)

    def check(self):
        self.git("add", "-A")
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            status = DRIFT.main([])
        return status, stdout.getvalue(), stderr.getvalue()

    def assert_passes(self):
        status, stdout, stderr = self.check()
        self.assertEqual(status, 0, stderr)
        self.assertIn("census-drift: ok entries=", stdout)
        self.assertEqual(stderr, "")

    def test_new_sql_identity_column_needs_review(self):
        file = "crates/prefrontal-core-store/migrations/999_new.sql"
        self.write(file, "CREATE TABLE new_jobs (tenant_directory TEXT);\n")
        status, stdout, stderr = self.check()
        self.assertEqual(status, 1, stdout)
        self.assertIn("unclassified SQL identity column 'tenant_directory'", stderr)
        self.assertIn(file, stderr)
        self.assertIn("add 'tenant_directory' to SQL_IDENTITY_COLUMNS", stderr)
        self.assertIn("'tenant_directory': '<one-line reason>' to SQL_RETAINED_PATH_COLUMNS", stderr)

    def test_reviewed_identity_policy_accepts_new_column(self):
        self.write("crates/prefrontal-core-store/migrations/999_new.sql", "CREATE TABLE jobs (tenant_directory TEXT);\n")
        with mock.patch.object(DRIFT, "SQL_IDENTITY_COLUMNS", DRIFT.SQL_IDENTITY_COLUMNS | {"tenant_directory"}):
            self.assert_passes()
            self.assertEqual(DRIFT.classify_sql_symbol("tenant_directory", "tenant_directory TEXT"), "identity_column")

    def test_retained_path_policy_accepts_reviewed_column(self):
        self.write("crates/prefrontal-core-store/migrations/999_new.sql", "CREATE TABLE jobs (artifact_directory TEXT);\n")
        with mock.patch.object(DRIFT, "SQL_RETAINED_PATH_COLUMNS", {"artifact_directory": "Location for exported files, not an identity key."}):
            self.assert_passes()
            self.assertEqual(DRIFT.classify_sql_symbol("artifact_directory", "artifact_directory TEXT"), "unrelated_path_text")

    def test_retained_path_policy_requires_reason(self):
        self.write("crates/prefrontal-core-store/migrations/999_new.sql", "CREATE TABLE jobs (artifact_directory TEXT);\n")
        with mock.patch.object(DRIFT, "SQL_RETAINED_PATH_COLUMNS", {"artifact_directory": " "}):
            status, _, stderr = self.check()
        self.assertEqual(status, 1)
        self.assertIn("retained-path policy needs a non-empty one-line reason", stderr)

    def test_retained_path_policy_rejects_multiline_reason(self):
        self.write("crates/prefrontal-core-store/migrations/999_new.sql", "CREATE TABLE jobs (artifact_directory TEXT);\n")
        with mock.patch.object(DRIFT, "SQL_RETAINED_PATH_COLUMNS", {"artifact_directory": "line one\nline two"}):
            status, _, stderr = self.check()
        self.assertEqual(status, 1)
        self.assertIn("one-line reason", stderr)

    def test_identity_owner_rule_covers_each_identity_classification(self):
        identity_classifications = (
            "create_only_stamp",
            "create_only_copy",
            "update_preserves",
            "read_predicate",
            "mutation_predicate",
            "migration_backfill",
            "remove",
        )
        identity_entries = [
            {
                "stable_id": f"seed-{classification}",
                "create_update_classification": classification,
                "writing_slice": None,
                "retained_path_use": None,
            }
            for classification in identity_classifications
        ]
        non_identity_entry = {
            "stable_id": "seed-retained-path-only",
            "create_update_classification": "retained_path_only",
            "writing_slice": None,
            "retained_path_use": None,
        }
        entries = [*identity_entries, non_identity_entry]

        with self.assertRaises(DRIFT.PhaseError) as failure:
            DRIFT.validate_owner_completeness(entries)

        message = str(failure.exception)
        unnamed_identities = [
            entry["stable_id"] for entry in identity_entries if entry["stable_id"] not in message
        ]
        self.assertEqual(unnamed_identities, [], f"unowned identities not named: {unnamed_identities}\n{message}")
        self.assertEqual(message.count("missing writing_slice, retained_path_use"), len(identity_entries))
        self.assertNotIn(non_identity_entry["stable_id"], message)
        DRIFT.validate_owner_completeness([non_identity_entry])

    def test_identity_owner_rule_accepts_either_owner_or_retained_use(self):
        for field in ("writing_slice", "retained_path_use"):
            entry = {
                "stable_id": f"seed-{field}",
                "create_update_classification": "create_only_stamp",
                "writing_slice": None,
                "retained_path_use": None,
            }
            entry[field] = "slice-1-census-and-gate" if field == "writing_slice" else "display"
            DRIFT.validate_owner_completeness([entry])

    def test_census_fails_with_each_unowned_identity_entry_named(self):
        core_file = "crates/prefrontal-core/src/identity.rs"
        module_file = "crates/prefrontal-core-module/src/identity.rs"
        self.write(core_file, "let project_root = \"legacy\";\n")
        self.write(module_file, "let file_path = \"legacy\";\n")
        build = DRIFT.build_census
        seeded_ids = set()

        def seed_unowned_entries(hits, rules):
            census = build(hits, rules)
            targets = {(core_file, "project_root"), (module_file, "file_path")}
            for entry in census["entries"]:
                if (entry["file"], entry["symbol"]) in targets:
                    entry["create_update_classification"] = "create_only_copy"
                    entry["writing_slice"] = None
                    entry["retained_path_use"] = None
                    seeded_ids.add(entry["stable_id"])
                    targets.remove((entry["file"], entry["symbol"]))
            self.assertEqual(targets, set())
            return census

        with mock.patch.object(DRIFT, "build_census", side_effect=seed_unowned_entries):
            status, _, stderr = self.check()
        self.assertEqual(status, 1)
        self.assertEqual(len(seeded_ids), 2)
        for stable_id in seeded_ids:
            self.assertIn(stable_id, stderr)
        self.assertIn("missing writing_slice, retained_path_use", stderr)

    def test_sql_policy_cannot_be_both_identity_and_retained_path(self):
        self.write("crates/prefrontal-core-store/migrations/999_new.sql", "CREATE TABLE jobs (to_directory TEXT);\n")
        with mock.patch.object(DRIFT, "SQL_RETAINED_PATH_COLUMNS", {"to_directory": "Conflicting disposition."}):
            status, _, stderr = self.check()
        self.assertEqual(status, 1)
        self.assertIn("must not also be identity", stderr)

    def test_moves_and_renames_need_no_snapshot(self):
        old = "crates/prefrontal-core-module/src/old.rs"
        new = "crates/prefrontal-core-module/src/nested/renamed.rs"
        self.write(old, "let export_root = directory;\n")
        self.assert_passes()
        (self.root / old).unlink()
        self.write(new, "let renamed_export_root = archive_directory;\n")
        self.write("crates/prefrontal-core/src/panel.rs", "let renamed_file_path = \"display\";\n")
        self.assert_passes()
        census = DRIFT.build_census(DRIFT.scan_repository(), DRIFT)
        self.assertFalse(any(entry["file"] == old for entry in census["entries"]))
        self.assertTrue(any(entry["file"] == new and entry["symbol"] == "archive_directory" for entry in census["entries"]))

    def test_retired_consumer_is_not_scanned_after_file_deletion(self):
        path = "crates/prefrontal-core-module/src/wake_external_events/consumers.rs"
        self.write(path, "fn historical_consumer() {}")
        self.git("add", path)
        self.assertIn(path, DRIFT.tracked_scan_files())
        (self.root / path).unlink()
        self.assertNotIn(path, DRIFT.tracked_scan_files())

    def test_scan_roots_keep_rust_sql_and_shell_but_not_plugin_packages(self):
        retained = {
            "crates/prefrontal-core/src/identity.rs": "let directory = root;\n",
            "crates/prefrontal-core-store/src/identity.rs": "let directory = root;\n",
            "crates/prefrontal-core-module/src/identity.rs": "let directory = root;\n",
            "crates/prefrontal-core-store/migrations/999.sql": "CREATE TABLE jobs (to_directory TEXT);\n",
            "scripts/rust-test-gate.sh": "directory=checkout\n",
        }
        for path, text in retained.items():
            self.write(path, text)
        for path in ("packages/core/src/identity.ts", "packages/opencode/src/panel.tsx"):
            self.write(path, "const directory = root;\n")
        self.git("add", "-A")
        scanned = set(DRIFT.tracked_scan_files())
        self.assertTrue(set(retained).issubset(scanned))
        self.assertFalse(any(path.startswith("packages/") for path in scanned))

    def test_sql_identity_disposition_survives_move(self):
        old = "crates/prefrontal-core-store/migrations/998_old.sql"
        new = "crates/prefrontal-core-store/migrations/archive/998_renamed.sql"
        sql = "CREATE TABLE jobs (to_directory TEXT);\n"
        self.write(old, sql)
        self.assert_passes()
        (self.root / old).unlink()
        self.write(new, sql)
        self.assert_passes()

    def test_store_identity_metadata_is_not_sql_classification(self):
        file = "crates/prefrontal-core-store/src/store.rs"
        self.write(file, "let directory = 'legacy';\n")
        self.assert_passes()
        census = DRIFT.build_census(DRIFT.scan_repository(), DRIFT)
        entry = next(entry for entry in census["entries"] if entry["file"] == file)
        self.assertEqual(entry["create_update_classification"], "create_only_stamp")
        self.assertIsNone(entry["sql_classification"])

    def test_inventory_does_not_read_committed_snapshot(self):
        self.write("test-fixtures/census/directory-to-project-cutover-v1.json", "invalid obsolete snapshot")
        self.assert_passes()

    def test_diagnostic_cli_emits_same_inventory(self):
        result = subprocess.run(
            [sys.executable, "scripts/census/generate_cutover_census.py"],
            cwd=ROOT, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        with mock.patch.object(DRIFT, "ROOT", ROOT):
            expected = DRIFT.build_census(DRIFT.scan_repository(), DRIFT)
        self.assertEqual(json.loads(result.stdout), expected)

    def test_gate_runs_regressions_before_live_scan(self):
        source = (ROOT / "scripts/rust-test-gate.sh").read_text()
        body = source.split("census_drift() {\n", 1)[1].split("\n}", 1)[0]
        self.assertLess(body.index("python3 -m unittest scripts/tests/test_census_drift.py"), body.index("python3 scripts/census-drift.py"))


if __name__ == "__main__":
    unittest.main()
