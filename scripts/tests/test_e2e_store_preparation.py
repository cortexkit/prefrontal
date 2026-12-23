import runpy
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GATE = runpy.run_path(str(ROOT / "scripts/e2e-store-preparation.py"))


def fixture(preparation=""):
    return f"""
async fn start() {{
    let daemon = prefrontal_test_support::SubcDaemonBinary::build();
    let core = crate::common::core_module_binary();
    {preparation}
    let child = daemon.command(&root).spawn().unwrap();
}}
"""


class E2EStorePreparation(unittest.TestCase):
    def check(self, source):
        return GATE["file_violations"](source, "fixture.rs")

    def test_repository_constructors_prepare_before_spawn(self):
        errors, count = GATE["violations"]()
        self.assertGreaterEqual(count, GATE["MINIMUM_CONSTRUCTORS"])
        self.assertEqual(errors, [])

    def test_fresh_core_daemon_requires_preparation_before_spawn(self):
        self.assertEqual(self.check(fixture("crate::common::prepare_core_store(&data_home);")), [])
        for source in [fixture(), fixture() + "fn later() { prepare_core_store(&data_home); }"]:
            with self.subTest(source=source):
                errors = self.check(source)
                self.assertEqual(len(errors), 1)
                self.assertIn("start: call prepare_core_store", errors[0])

    def test_late_or_conditional_preparation_is_rejected(self):
        late = fixture().replace(".spawn().unwrap();", ".spawn().unwrap(); prepare_core_store(&data_home);")
        self.assertTrue(self.check(late))
        self.assertTrue(self.check(fixture("if false { prepare_core_store(&data_home); }")))

    def test_comments_and_strings_cannot_satisfy_preparation(self):
        for text in [
            "// prepare_core_store(&data_home);",
            'let _ = r#"prepare_core_store(&data_home);"#;',
            "/* outer /* prepare_core_store(&data_home); */ comment */",
            "let callback = || { prepare_core_store(&data_home); };",
        ]:
            with self.subTest(text=text):
                self.assertTrue(self.check(fixture(text)))

    def test_split_acquisition_and_restart_spawn_are_checked(self):
        source = """
async fn initial() { let core = core_module_binary(); StableDaemon::spawn(core).await; }
async fn spawn_process(daemon: &SubcDaemonBinary, core: &Path) {
    daemon.command(&root).spawn().unwrap();
}
async fn restart() { spawn_process(&self.daemon, &self.core).await; }
"""
        self.assertEqual(len(self.check(source)), 1)
        self.assertIn("spawn_process:", self.check(source)[0])
        prepared = source.replace("    daemon.command", "    common::prepare_core_store(&data_home);\n    daemon.command")
        self.assertEqual(self.check(prepared), [])

    def test_wrapper_acquisition_and_direct_core_macro_are_checked(self):
        source = fixture().replace("prefrontal_test_support::SubcDaemonBinary::build()", "build_subc_core()?")
        self.assertTrue(self.check(source))
        source = source.replace("crate::common::core_module_binary()", 'env!("CARGO_BIN_EXE_ck-prefrontal")')
        self.assertTrue(self.check(source))

    def test_daemons_without_core_and_direct_refusal_fixtures_are_excluded(self):
        self.assertEqual(self.check(fixture().replace("let core = crate::common::core_module_binary();", "")), [])
        self.assertEqual(self.check('''
async fn start() {
    let daemon = SubcDaemonBinary::build();
    // env!("CARGO_BIN_EXE_ck-prefrontal")
    let documentation = r#"core_module_binary()"#;
    daemon.command(&root).spawn().unwrap();
}
'''), [])
        self.assertEqual(self.check('fn fault_seams_refusal() { Command::new(core_module_binary()).output().unwrap(); }'), [])

    def test_untracked_rust_files_and_empty_scan_are_not_exempt(self):
        scratch = Path(tempfile.gettempdir()) / "prefrontal-tests"
        scratch.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=scratch) as directory:
            root = Path(directory)
            (root / "crates").mkdir()
            errors, count = GATE["violations"](root, minimum_constructors=1)
            self.assertEqual(count, 0)
            self.assertIn("expected at least 1", errors[0])
            (root / "crates/untracked.rs").write_text(fixture())
            errors, count = GATE["violations"](root, minimum_constructors=1)
            self.assertEqual(count, 1)
            self.assertEqual(len(errors), 1)
            self.assertIn("crates/untracked.rs", errors[0])


if __name__ == "__main__":
    unittest.main()
